// Pure, zero-import Authoritative Non-Sensitive Protected-Window Boundary Projection
// verifier and canonical RFC-4634 SHA-256 helper for MondayV3 (v3.10.0).
//
// Purpose:
//   Allows unmarked Action write guards (`CanRegisterValidationSplit`, `StudyTransitionIsValid`,
//   `DecisionOutcomeIsVerifiable`, `CanCreateLearningDirective`, `ProgramAddressesActiveDirectives`)
//   and feedback/Bandit queries (`InspectHoldoutWindow`, `RecommendNextResearchAxis`,
//   `ListEligibleResearchFeedback`, `EvaluateResearchDecisionOutcome`) to enforce dynamic future
//   protected temporal windows (`SEALED_HOLDOUT`, `FOLD_VALIDATION`, `holdout`, `validation`)
//   and restricted-ref ID blocking with ZERO reads of any marked/restricted rows and ZERO MAC taint.
//
// Invariants:
//   - Zero Node imports, zero external I/O (bundled verbatim into `solution-v3/package/implementation.mjs`).
//   - Stored strictly on existing unmarked `ValidationSplit` (`role = 'boundary_projection'`, `markings = []`,
//     `dataClassification = { sensitivity: 'INTERNAL' | 'PUBLIC', compartments: [] }`) — ZERO new object types.
//   - Carries ONLY non-sensitive temporal intervals and opaque SHA-256 digests (NEVER PnL, trades, metrics, or labels).
//   - Fails closed on missing, expired, incomplete, tampered-digest, unauthorized-producer, or shadowed projections.

export const BOUNDARY_PROJECTION_VERSION = 'monday.protected_window_boundary.v1';
export const DEFAULT_BOUNDARY_PURGE_GAP_SECONDS = 28800;
export const MAX_BOUNDARY_PURGE_GAP_SECONDS = 86_400 * 365;
export const MAX_BOUNDARY_CLOCK_SKEW_MS = 300_000;
export const BOUNDARY_SHA256_RE = /^[a-f0-9]{64}$/;

export const AUTHORITATIVE_BOUNDARY_PRODUCERS = new Set([
  'proerror77/monday',
  'independent-evaluator',
  'operator',
]);

export const ALLOWED_PROTECTED_WINDOW_ROLES = new Set([
  'holdout',
  'sealed_holdout',
  'validation',
  'contaminated_overlap',
]);

const ALLOWED_BOUNDARY_WINDOW_KEYS = new Set([
  'windowId',
  'role',
  'rangeFrom',
  'rangeTo',
  'purgeGapSeconds',
]);

const CANDIDATE_OBJECT_ID_RE = /(?:^|[^A-Za-z0-9._:/-])((?:src|gov|sync|ledger|rollup|mirror):[A-Za-z0-9._:/-]{1,199})/gi;

const BOUNDARY_SHA256_K = [
  0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
  0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
  0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
  0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
  0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
  0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
  0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
  0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

export function canonicalJsonBoundary(value) {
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

export function sha256HexBoundary(str) {
  const bytes = new TextEncoder().encode(String(str));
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
      const temp1 = (h + S1 + ch + BOUNDARY_SHA256_K[i] + w[i]) >>> 0;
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

export function hashRestrictedRefId(id) {
  return sha256HexBoundary(String(id ?? '').trim());
}

function normalizeProtectedWindowEntry(raw) {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) {
    return { ok: false, reason: 'invalid_boundary_window_entry' };
  }
  for (const key of Object.keys(raw)) {
    if (!ALLOWED_BOUNDARY_WINDOW_KEYS.has(key)) {
      return { ok: false, reason: `forbidden_boundary_window_field:${key}` };
    }
  }
  const windowId = typeof raw.windowId === 'string' ? raw.windowId.trim() : '';
  if (!windowId || windowId.length > 200) {
    return { ok: false, reason: 'invalid_boundary_window_id' };
  }
  if (typeof raw.role !== 'string' || !ALLOWED_PROTECTED_WINDOW_ROLES.has(raw.role)) {
    return { ok: false, reason: 'invalid_boundary_window_role' };
  }
  const fromMs = typeof raw.rangeFrom === 'string' ? Date.parse(raw.rangeFrom) : Number.NaN;
  const toMs = typeof raw.rangeTo === 'string' ? Date.parse(raw.rangeTo) : Number.NaN;
  if (!Number.isFinite(fromMs) || !Number.isFinite(toMs) || fromMs >= toMs) {
    return { ok: false, reason: 'invalid_boundary_window_range' };
  }
  const purgeGapSeconds = raw.purgeGapSeconds;
  if (
    typeof purgeGapSeconds !== 'number'
    || !Number.isSafeInteger(purgeGapSeconds)
    || purgeGapSeconds < 0
    || purgeGapSeconds > MAX_BOUNDARY_PURGE_GAP_SECONDS
  ) {
    return { ok: false, reason: 'invalid_boundary_purge_gap_seconds' };
  }
  return {
    ok: true,
    window: {
      windowId,
      role: raw.role,
      rangeFrom: raw.rangeFrom,
      rangeTo: raw.rangeTo,
      purgeGapSeconds,
    },
  };
}

export function computeProtectedWindowBoundaryDigest({
  boundaryProjectionVersion,
  datasetFamily,
  boundaryAuthorityProducer,
  boundaryCompleteness,
  boundaryGeneratedAt,
  boundaryExpiresAt,
  protectedWindowCount,
  protectedWindows,
  restrictedRefDigests = [],
}) {
  return sha256HexBoundary(canonicalJsonBoundary({
    boundaryProjectionVersion,
    datasetFamily,
    boundaryAuthorityProducer,
    boundaryCompleteness,
    boundaryGeneratedAt,
    boundaryExpiresAt,
    protectedWindowCount,
    protectedWindows,
    restrictedRefDigests,
  }));
}

export function buildProtectedWindowBoundaryPayload({
  boundaryId,
  title,
  datasetFamily,
  boundaryAuthorityProducer = 'independent-evaluator',
  boundaryCompleteness = 'complete',
  boundaryProjectionVersion = BOUNDARY_PROJECTION_VERSION,
  boundaryGeneratedAt = new Date(Date.now() - 60_000).toISOString(),
  boundaryExpiresAt = new Date(Date.now() + 7 * 86_400_000).toISOString(),
  protectedWindows = [],
  restrictedRefIds = [],
  restrictedRefDigests = [],
  rule = 'Authoritative non-sensitive protected-window boundary projection (zero sealed payload).',
} = {}) {
  const family = String(datasetFamily ?? '').trim();
  const normalizedWindows = protectedWindows.map((w) => ({
    windowId: String(w.windowId).trim(),
    role: w.role,
    rangeFrom: w.rangeFrom,
    rangeTo: w.rangeTo,
    purgeGapSeconds: Number.isSafeInteger(w.purgeGapSeconds) ? w.purgeGapSeconds : DEFAULT_BOUNDARY_PURGE_GAP_SECONDS,
  }));
  normalizedWindows.sort(
    (a, b) => a.windowId.localeCompare(b.windowId, 'en')
      || a.rangeFrom.localeCompare(b.rangeFrom, 'en')
      || a.rangeTo.localeCompare(b.rangeTo, 'en'),
  );
  const digestSet = new Set();
  for (const id of restrictedRefIds ?? []) {
    if (typeof id === 'string' && id.trim()) digestSet.add(hashRestrictedRefId(id));
  }
  for (const d of restrictedRefDigests ?? []) {
    if (typeof d === 'string' && BOUNDARY_SHA256_RE.test(d)) digestSet.add(d);
  }
  const canonicalDigests = [...digestSet].sort();
  const protectedWindowCount = normalizedWindows.length;
  const protectedWindowsJson = JSON.stringify(normalizedWindows);
  const restrictedRefDigestsJson = JSON.stringify(canonicalDigests);
  const boundaryIntegrityDigest = computeProtectedWindowBoundaryDigest({
    boundaryProjectionVersion,
    datasetFamily: family,
    boundaryAuthorityProducer,
    boundaryCompleteness,
    boundaryGeneratedAt,
    boundaryExpiresAt,
    protectedWindowCount,
    protectedWindows: normalizedWindows,
    restrictedRefDigests: canonicalDigests,
  });

  // Compute non-sensitive envelope rangeFrom/rangeTo required by ValidationSplit schema
  let rangeFrom = boundaryGeneratedAt;
  let rangeTo = boundaryExpiresAt;
  if (normalizedWindows.length > 0) {
    let minMs = Number.POSITIVE_INFINITY;
    let maxMs = Number.NEGATIVE_INFINITY;
    for (const w of normalizedWindows) {
      const fMs = Date.parse(w.rangeFrom);
      const tMs = Date.parse(w.rangeTo);
      if (Number.isFinite(fMs) && fMs < minMs) { minMs = fMs; rangeFrom = w.rangeFrom; }
      if (Number.isFinite(tMs) && tMs > maxMs) { maxMs = tMs; rangeTo = w.rangeTo; }
    }
  }

  const effectiveId = boundaryId ?? `gov:boundary:${family.replace(/[^A-Za-z0-9._-]+/g, '-')}`;
  const effectiveTitle = title ?? `Protected-Window Boundary Projection (${family})`;

  return {
    actionInput: {
      boundaryId: effectiveId,
      title: effectiveTitle,
      datasetFamily: family,
      boundaryProjectionVersion,
      boundaryAuthorityProducer,
      boundaryCompleteness,
      boundaryGeneratedAt,
      boundaryExpiresAt,
      protectedWindowCount,
      protectedWindowsJson,
      restrictedRefDigestsJson,
      boundaryIntegrityDigest,
      rule,
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    },
    validationSplitProperties: {
      splitId: effectiveId,
      title: effectiveTitle,
      role: 'boundary_projection',
      frozen: true,
      rangeFrom,
      rangeTo,
      datasetFamily: family,
      rule,
      boundaryProjectionVersion,
      boundaryAuthorityProducer,
      boundaryCompleteness,
      boundaryGeneratedAt,
      boundaryExpiresAt,
      protectedWindowCount,
      protectedWindowsJson,
      restrictedRefDigestsJson,
      boundaryIntegrityDigest,
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
      knownAt: boundaryGeneratedAt,
      evidenceDigest: boundaryIntegrityDigest,
    },
  };
}

export function validateProtectedWindowBoundaryRecord(
  props,
  { nowMs = Date.now(), allowExpired = false, requireRole = true } = {},
) {
  const failStructural = (reason) => ({
    ok: false,
    expired: false,
    structuralError: true,
    reason,
    datasetFamily: null,
    boundaryAuthorityProducer: null,
    generatedMs: Number.NaN,
    expiresMs: Number.NaN,
    windows: [],
    restrictedRefDigests: new Set(),
  });

  if (!props || typeof props !== 'object') {
    return failStructural('missing_boundary_projection_properties');
  }
  if (requireRole && props.role !== 'boundary_projection') {
    return failStructural('invalid_boundary_projection_role');
  }

  // Must be strictly unmarked & non-sensitive (INTERNAL or PUBLIC, zero compartments/markings)
  const markings = Array.isArray(props.markings) ? props.markings : [];
  const compartments = Array.isArray(props.dataClassification?.compartments)
    ? props.dataClassification.compartments
    : [];
  const sensitivity = props.dataClassification?.sensitivity ?? 'INTERNAL';
  if (markings.length > 0 || compartments.length > 0 || !['INTERNAL', 'PUBLIC'].includes(sensitivity)) {
    return failStructural('boundary_projection_must_be_unmarked_non_sensitive');
  }

  const datasetFamily = typeof props.datasetFamily === 'string' && props.datasetFamily.trim()
    ? props.datasetFamily.trim()
    : null;
  if (!datasetFamily) {
    return failStructural('missing_boundary_dataset_family');
  }
  if (props.boundaryProjectionVersion !== BOUNDARY_PROJECTION_VERSION) {
    return failStructural('invalid_boundary_projection_version');
  }
  const producer = typeof props.boundaryAuthorityProducer === 'string'
    ? props.boundaryAuthorityProducer.trim()
    : '';
  if (!AUTHORITATIVE_BOUNDARY_PRODUCERS.has(producer)) {
    return failStructural('unauthorized_boundary_producer');
  }
  if (props.boundaryCompleteness !== 'complete') {
    return failStructural('incomplete_boundary_projection');
  }

  const generatedMs = typeof props.boundaryGeneratedAt === 'string'
    ? Date.parse(props.boundaryGeneratedAt)
    : Number.NaN;
  const expiresMs = typeof props.boundaryExpiresAt === 'string'
    ? Date.parse(props.boundaryExpiresAt)
    : Number.NaN;
  if (!Number.isFinite(generatedMs) || !Number.isFinite(expiresMs) || generatedMs >= expiresMs) {
    return failStructural('invalid_boundary_timestamps');
  }
  if (generatedMs > nowMs + MAX_BOUNDARY_CLOCK_SKEW_MS) {
    return failStructural('future_boundary_generated_timestamp');
  }

  if (typeof props.protectedWindowsJson !== 'string' || props.protectedWindowsJson.length < 2) {
    return failStructural('missing_protected_windows_json');
  }
  let parsedWindows;
  try {
    parsedWindows = JSON.parse(props.protectedWindowsJson);
  } catch {
    return failStructural('malformed_protected_windows_json');
  }
  if (!Array.isArray(parsedWindows)) {
    return failStructural('protected_windows_not_array');
  }
  if (
    typeof props.protectedWindowCount !== 'number'
    || !Number.isSafeInteger(props.protectedWindowCount)
    || props.protectedWindowCount !== parsedWindows.length
  ) {
    return failStructural('protected_window_count_mismatch');
  }

  const normalizedWindows = [];
  for (const item of parsedWindows) {
    const res = normalizeProtectedWindowEntry(item);
    if (!res.ok) return failStructural(res.reason);
    normalizedWindows.push(res.window);
  }

  let parsedDigests = [];
  if (props.restrictedRefDigestsJson !== undefined && props.restrictedRefDigestsJson !== null) {
    if (typeof props.restrictedRefDigestsJson !== 'string' || props.restrictedRefDigestsJson.length < 2) {
      return failStructural('malformed_restricted_ref_digests_json');
    }
    try {
      parsedDigests = JSON.parse(props.restrictedRefDigestsJson);
    } catch {
      return failStructural('malformed_restricted_ref_digests_json');
    }
    if (!Array.isArray(parsedDigests)) {
      return failStructural('restricted_ref_digests_not_array');
    }
    const seen = new Set();
    for (const d of parsedDigests) {
      if (typeof d !== 'string' || !BOUNDARY_SHA256_RE.test(d) || seen.has(d)) {
        return failStructural('invalid_restricted_ref_digest_entry');
      }
      seen.add(d);
    }
  }

  const digestVal = props.boundaryIntegrityDigest;
  if (typeof digestVal !== 'string' || !BOUNDARY_SHA256_RE.test(digestVal)) {
    return failStructural('missing_or_invalid_boundary_integrity_digest');
  }
  const expectedDigest = computeProtectedWindowBoundaryDigest({
    boundaryProjectionVersion: props.boundaryProjectionVersion,
    datasetFamily,
    boundaryAuthorityProducer: producer,
    boundaryCompleteness: props.boundaryCompleteness,
    boundaryGeneratedAt: props.boundaryGeneratedAt,
    boundaryExpiresAt: props.boundaryExpiresAt,
    protectedWindowCount: props.protectedWindowCount,
    protectedWindows: normalizedWindows,
    restrictedRefDigests: parsedDigests,
  });
  if (digestVal !== expectedDigest) {
    return failStructural('boundary_integrity_digest_mismatch');
  }

  const expired = nowMs >= expiresMs;
  if (expired && !allowExpired) {
    return {
      ok: false,
      expired: true,
      structuralError: false,
      reason: 'expired_boundary_projection',
      datasetFamily,
      boundaryAuthorityProducer: producer,
      generatedMs,
      expiresMs,
      windows: normalizedWindows,
      restrictedRefDigests: new Set(parsedDigests),
    };
  }

  return {
    ok: true,
    expired,
    structuralError: false,
    reason: null,
    datasetFamily,
    boundaryAuthorityProducer: producer,
    generatedMs,
    expiresMs,
    windows: normalizedWindows,
    restrictedRefDigests: new Set(parsedDigests),
  };
}

export function resolveDatasetBoundaryProjection(
  datasetFamily,
  allSplitsOrBoundaryRows,
  { nowMs = Date.now() } = {},
) {
  const effFamily = typeof datasetFamily === 'string' && datasetFamily.trim() ? datasetFamily.trim() : null;
  if (!effFamily) {
    return {
      ok: false,
      reason: 'missing_dataset_family',
      datasetFamily: null,
      projectionCount: 0,
      windows: [],
      restrictedRefDigests: new Set(),
    };
  }

  const matching = [];
  for (const row of allSplitsOrBoundaryRows ?? []) {
    const p = row?.properties ?? row;
    if (!p || p.role !== 'boundary_projection') continue;
    const fam = typeof p.datasetFamily === 'string' && p.datasetFamily.trim() ? p.datasetFamily.trim() : null;
    if (fam === effFamily) matching.push(p);
  }

  if (matching.length === 0) {
    return {
      ok: false,
      reason: 'missing_boundary_projection',
      datasetFamily: effFamily,
      projectionCount: 0,
      windows: [],
      restrictedRefDigests: new Set(),
    };
  }

  const activeValid = [];
  const expiredValid = [];
  for (const props of matching) {
    const verdict = validateProtectedWindowBoundaryRecord(props, { nowMs, allowExpired: true, requireRole: true });
    if (verdict.structuralError) {
      // Fail closed immediately if ANY projection row for this family is tampered, incomplete, marked, or unauthorized!
      return {
        ok: false,
        reason: verdict.reason,
        datasetFamily: effFamily,
        projectionCount: matching.length,
        windows: [],
        restrictedRefDigests: new Set(),
      };
    }
    if (verdict.expired) expiredValid.push(verdict);
    else activeValid.push(verdict);
  }

  if (activeValid.length === 0) {
    return {
      ok: false,
      reason: 'expired_boundary_projection',
      datasetFamily: effFamily,
      projectionCount: matching.length,
      windows: [],
      restrictedRefDigests: new Set(),
    };
  }

  // Prevent stale-projection shadowing: if a newer projection (>= max active generatedAt) expired, fail closed!
  const maxActiveGeneratedMs = Math.max(...activeValid.map((v) => v.generatedMs));
  if (expiredValid.some((v) => v.generatedMs >= maxActiveGeneratedMs)) {
    return {
      ok: false,
      reason: 'expired_boundary_projection',
      datasetFamily: effFamily,
      projectionCount: matching.length,
      windows: [],
      restrictedRefDigests: new Set(),
    };
  }

  // Union all active verified protected windows & restricted ref digests for this datasetFamily
  const seenWinKey = new Set();
  const windows = [];
  const restrictedRefDigests = new Set();
  for (const v of activeValid) {
    for (const w of v.windows) {
      const k = `${w.windowId}|${w.role}|${w.rangeFrom}|${w.rangeTo}|${w.purgeGapSeconds}`;
      if (!seenWinKey.has(k)) {
        seenWinKey.add(k);
        windows.push({ ...w, datasetFamily: effFamily });
      }
    }
    for (const d of v.restrictedRefDigests) {
      restrictedRefDigests.add(d);
    }
  }

  return {
    ok: true,
    reason: null,
    datasetFamily: effFamily,
    projectionCount: activeValid.length,
    windows,
    restrictedRefDigests,
  };
}

export function collectAllActiveDynamicBoundaryWindows(allSplitsOrBoundaryRows, { nowMs = Date.now() } = {}) {
  const families = new Set();
  const brokenFamilies = [];
  for (const row of allSplitsOrBoundaryRows ?? []) {
    const p = row?.properties ?? row;
    if (p?.role !== 'boundary_projection') continue;
    if (typeof p.datasetFamily === 'string' && p.datasetFamily.trim()) {
      families.add(p.datasetFamily.trim());
    } else {
      brokenFamilies.push({ datasetFamily: null, reason: 'missing_boundary_dataset_family' });
    }
  }
  const windows = [];
  let activeProjectionCount = 0;
  for (const fam of families) {
    const res = resolveDatasetBoundaryProjection(fam, allSplitsOrBoundaryRows, { nowMs });
    if (res.ok) {
      activeProjectionCount += res.projectionCount;
      windows.push(...res.windows);
    } else {
      brokenFamilies.push({ datasetFamily: fam, reason: res.reason });
    }
  }
  return { windows, brokenFamilies, activeProjectionCount };
}

export function collectVerifiedBoundaryRestrictedDigests(allSplitsOrBoundaryRows, { nowMs = Date.now() } = {}) {
  const digests = new Set();
  const corruptedProjectionIds = [];
  for (const row of allSplitsOrBoundaryRows ?? []) {
    const p = row?.properties ?? row;
    if (!p || p.role !== 'boundary_projection') continue;
    const sid = row?.ref?.id ?? p.splitId ?? 'unknown';
    const verdict = validateProtectedWindowBoundaryRecord(p, { nowMs, allowExpired: true, requireRole: true });
    if (verdict.structuralError) {
      corruptedProjectionIds.push(sid);
    } else {
      for (const d of verdict.restrictedRefDigests) digests.add(d);
    }
  }
  return {
    digests,
    corruptedProjectionIds,
    hasCorruptedProjection: corruptedProjectionIds.length > 0,
  };
}

export function textReferencesRestrictedDigest(textBlob, restrictedRefDigests) {
  if (!textBlob || typeof textBlob !== 'string' || !restrictedRefDigests || restrictedRefDigests.size === 0) {
    return false;
  }
  CANDIDATE_OBJECT_ID_RE.lastIndex = 0;
  let match;
  while ((match = CANDIDATE_OBJECT_ID_RE.exec(textBlob)) !== null) {
    let tok = match[1];
    if (!tok) continue;
    if (restrictedRefDigests.has(sha256HexBoundary(tok))) return true;
    // Also check with trailing sentence punctuation stripped (e.g. `src:eval:x.`)
    while (tok.length > 4 && /[.,;:!?)'"`\]]$/.test(tok)) {
      tok = tok.slice(0, -1);
      if (restrictedRefDigests.has(sha256HexBoundary(tok))) return true;
    }
  }
  return false;
}

export function windowViolatesDynamicBoundaries(
  reqStartMs,
  reqEndMs,
  reqPurgeGapSeconds,
  dynamicWindows,
) {
  if (!Number.isFinite(reqStartMs) || !Number.isFinite(reqEndMs) || reqStartMs >= reqEndMs) {
    return { violated: true, kind: 'invalid_requested_range', gapSeconds: 0, window: null };
  }
  const basePurgeSec = Math.max(0, Number(reqPurgeGapSeconds ?? DEFAULT_BOUNDARY_PURGE_GAP_SECONDS));
  for (const w of dynamicWindows ?? []) {
    const fMs = Date.parse(w.rangeFrom ?? '');
    const tMs = Date.parse(w.rangeTo ?? '');
    if (!Number.isFinite(fMs) || !Number.isFinite(tMs)) continue;
    const directOverlap = fMs <= reqEndMs && tMs >= reqStartMs;
    if (directOverlap) {
      return { violated: true, kind: 'temporal_overlap', gapSeconds: 0, window: w };
    }
    const winPurgeSec = Number.isFinite(w.purgeGapSeconds) ? Math.max(0, w.purgeGapSeconds) : DEFAULT_BOUNDARY_PURGE_GAP_SECONDS;
    const effPurgeGapMs = Math.max(basePurgeSec, winPurgeSec) * 1000;
    if (effPurgeGapMs > 0) {
      const gapMs = reqStartMs > tMs ? (reqStartMs - tMs) : (fMs - reqEndMs);
      if (gapMs < effPurgeGapMs) {
        return {
          violated: true,
          kind: 'purge_gap_violation',
          gapSeconds: Math.max(0, Math.floor(gapMs / 1000)),
          window: w,
        };
      }
    }
  }
  return { violated: false, kind: null, gapSeconds: null, window: null };
}

const CONCAT_HISTORICAL_QUOTE_SUFFIXES = Object.freeze([
  'FDUSD', 'PYUSD', 'USDT', 'USDC', 'BUSD', 'TUSD', 'USDP', 'USDE', 'EURC', 'DAI', 'USD',
]);
const STANDALONE_HISTORICAL_USD_COINS = new Set([
  'USDT', 'USDC', 'FDUSD', 'FEUSD', 'PYUSD', 'BUSD', 'TUSD', 'USDP', 'USDE', 'DAI', 'USD',
  'SUSD', 'LUSD', 'GUSD', 'FRAX', 'CRVUSD', 'AUSD', 'USDD', 'USD0', 'USD1', 'USDY',
]);

export function parseQuoteAwareHistoricalSymbol(rawSymbol, quoteAsset = null, declaredSymbols = null) {
  const raw = String(rawSymbol ?? '').trim().toUpperCase();
  if (!raw) {
    return { ok: false, errorCode: 'invalid_symbol', coin: '', explicitQuote: null, expectedQuote: null };
  }
  const seriesQuote = typeof quoteAsset === 'string' && quoteAsset.trim()
    ? quoteAsset.trim().toUpperCase()
    : null;
  const declaredSet = Array.isArray(declaredSymbols) && declaredSymbols.length > 0
    ? new Set(declaredSymbols.map((x) => String(x).trim().toUpperCase()).filter(Boolean))
    : null;

  // 1. Exact bare canonical coin in declaredSymbols with no composite separator (preserves FEUSD, USDC, USDE, 1000PEPE, BTC)
  if (!/[-_/:]/.test(raw) && declaredSet && declaredSet.has(raw)) {
    return { ok: true, errorCode: null, coin: raw, explicitQuote: null, expectedQuote: seriesQuote };
  }

  // 2. Strip optional trailing contract-type marker (-PERP, _PERP, /PERP, :PERP, -PERPETUAL, -SWAP)
  const cleaned = raw.replace(/[-_/:](?:PERP|PERPETUAL|SWAP)$/, '');
  if (!cleaned) {
    return { ok: false, errorCode: 'invalid_symbol', coin: '', explicitQuote: null, expectedQuote: seriesQuote };
  }

  // 3. Explicit separator form (e.g. BTC/USDC, BTC-USDC, BTC_USDC, BTC:USDC, BTC-USD-PERP, FEUSD/USDC)
  if (/[-_/:]/.test(cleaned)) {
    const sepParts = cleaned.split(/[-_/:]+/).filter(Boolean);
    const validTwoPart = sepParts.length === 2;
    const validThreePart = sepParts.length === 3 && sepParts[1] === sepParts[2];
    if (!validTwoPart && !validThreePart) {
      return { ok: false, errorCode: 'invalid_symbol', coin: '', explicitQuote: null, expectedQuote: seriesQuote };
    }
    const base = sepParts[0];
    const explicitQuote = sepParts[1];
    if (seriesQuote && explicitQuote !== seriesQuote) {
      return {
        ok: false,
        errorCode: 'symbol_quote_mismatch',
        coin: '',
        explicitQuote,
        expectedQuote: seriesQuote,
      };
    }
    return { ok: true, errorCode: null, coin: base, explicitQuote, expectedQuote: seriesQuote };
  }

  // 4. Unseparated coin (or coin after stripping trailing -PERP): preserve exact declared or standalone USD-named coin tickers
  if ((declaredSet && declaredSet.has(cleaned)) || STANDALONE_HISTORICAL_USD_COINS.has(cleaned)) {
    return { ok: true, errorCode: null, coin: cleaned, explicitQuote: null, expectedQuote: seriesQuote };
  }

  // 5. Concatenated quote suffix detection (ordered longest-first so FDUSD/USDT/USDC match before USD)
  const suffixSet = new Set(CONCAT_HISTORICAL_QUOTE_SUFFIXES);
  if (seriesQuote) suffixSet.add(seriesQuote);
  const orderedSuffixes = [...suffixSet].sort((a, b) => b.length - a.length || a.localeCompare(b, 'en'));
  for (const q of orderedSuffixes) {
    if (q && cleaned.endsWith(q) && cleaned.length > q.length) {
      if (seriesQuote && q !== seriesQuote) {
        return {
          ok: false,
          errorCode: 'symbol_quote_mismatch',
          coin: '',
          explicitQuote: q,
          expectedQuote: seriesQuote,
        };
      }
      return { ok: true, errorCode: null, coin: cleaned.slice(0, -q.length), explicitQuote: q, expectedQuote: seriesQuote };
    }
  }

  return { ok: true, errorCode: null, coin: cleaned, explicitQuote: null, expectedQuote: seriesQuote };
}

export function resolveQuoteAwareHistoricalCoin(rawSymbol, quoteAsset = null, declaredSymbols = null) {
  const parsed = parseQuoteAwareHistoricalSymbol(rawSymbol, quoteAsset, declaredSymbols);
  return parsed.ok ? parsed.coin : '';
}

const MAX_HISTORICAL_CATALOG_WALK_STEPS = 512;

export async function resolveHistoricalCatalogSnapshotByDigest(objects, sourceRef, headProps, targetIndexSha256) {
  if (!headProps || typeof targetIndexSha256 !== 'string' || !targetIndexSha256) return null;
  if (headProps.indexSha256 === targetIndexSha256) {
    return headProps;
  }
  if (!objects || typeof objects.read !== 'function') return null;
  let cursorKnownMs = Date.parse(headProps.knownAt ?? '');
  const minCreatedMs = Date.parse(headProps.createdAt ?? '');
  for (let step = 0; step < MAX_HISTORICAL_CATALOG_WALK_STEPS; step += 1) {
    if (!Number.isFinite(cursorKnownMs) || cursorKnownMs <= 0) break;
    const probeMs = cursorKnownMs - 1;
    if (Number.isFinite(minCreatedMs) && probeMs < minCreatedMs) break;
    let histDoc = null;
    try {
      histDoc = await objects.read(sourceRef, { validAt: new Date(probeMs).toISOString() });
    } catch {
      break;
    }
    const hp = histDoc?.properties ?? null;
    if (!hp) break;
    const hpKnownMs = Date.parse(hp.knownAt ?? '');
    if (!Number.isFinite(hpKnownMs) || hpKnownMs >= cursorKnownMs) break;
    if (hp.indexSha256 === targetIndexSha256) {
      return hp;
    }
    cursorKnownMs = hpKnownMs;
  }
  return null;
}
