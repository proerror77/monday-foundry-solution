// Canonical helper for constructing and verifying Authoritative Non-Sensitive
// Protected-Window Boundary Projections (`monday.protected_window_boundary.v1`)
// for isolated E2E proofs, outer-loop runners, and future `proerror77/monday` publishers.
//
// Zero sensitive holdout metrics, trades, or labels are ever placed into a boundary projection;
// only temporal intervals, purge gaps, and opaque SHA-256 digests of restricted IDs.
import {
  AUTHORITATIVE_BOUNDARY_PRODUCERS,
  BOUNDARY_PROJECTION_VERSION,
  DEFAULT_BOUNDARY_PURGE_GAP_SECONDS,
  buildProtectedWindowBoundaryPayload,
  canonicalJsonBoundary,
  computeProtectedWindowBoundaryDigest,
  hashRestrictedRefId,
  parseQuoteAwareHistoricalSymbol,
  resolveDatasetBoundaryProjection,
  resolveQuoteAwareHistoricalCoin,
  sha256HexBoundary,
  validateProtectedWindowBoundaryRecord,
} from '../../solution-v3/handlers/protected-window-boundary.mjs';

export {
  AUTHORITATIVE_BOUNDARY_PRODUCERS,
  BOUNDARY_PROJECTION_VERSION,
  DEFAULT_BOUNDARY_PURGE_GAP_SECONDS,
  buildProtectedWindowBoundaryPayload,
  canonicalJsonBoundary,
  computeProtectedWindowBoundaryDigest,
  hashRestrictedRefId,
  parseQuoteAwareHistoricalSymbol,
  resolveDatasetBoundaryProjection,
  resolveQuoteAwareHistoricalCoin,
  sha256HexBoundary,
  validateProtectedWindowBoundaryRecord,
};

/**
 * Known non-sensitive historical protected temporal intervals for `monday.funding_lake.v1`
 * (matching quarantine.mjs; strictly temporal boundaries with ZERO sealed metrics or trades).
 */
export const HISTORICAL_FUNDING_LAKE_PROTECTED_WINDOWS = Object.freeze([
  {
    windowId: 'src:split:funding-outerloop-20261223t063011z:sealed-holdout',
    role: 'sealed_holdout',
    rangeFrom: '2026-12-22T02:28:47.439Z',
    rangeTo: '2026-12-23T06:28:47.439Z',
    purgeGapSeconds: DEFAULT_BOUNDARY_PURGE_GAP_SECONDS,
  },
  {
    windowId: 'src:split:funding-outerloop-20261223t104617z:sealed-holdout',
    role: 'sealed_holdout',
    rangeFrom: '2026-12-22T04:44:48.708Z',
    rangeTo: '2026-12-23T10:44:48.708Z',
    purgeGapSeconds: DEFAULT_BOUNDARY_PURGE_GAP_SECONDS,
  },
  {
    windowId: 'src:split:funding-outerloop-20261224t014550z:sealed-holdout',
    role: 'sealed_holdout',
    rangeFrom: '2026-12-22T15:43:56.103Z',
    rangeTo: '2026-12-24T01:43:56.103Z',
    purgeGapSeconds: DEFAULT_BOUNDARY_PURGE_GAP_SECONDS,
  },
  {
    windowId: 'src:split:funding-outerloop-20261225t014602z:sealed-holdout',
    role: 'sealed_holdout',
    rangeFrom: '2026-12-23T09:43:49.109Z',
    rangeTo: '2026-12-25T01:43:49.109Z',
    purgeGapSeconds: DEFAULT_BOUNDARY_PURGE_GAP_SECONDS,
  },
]);

/**
 * Convenience builder for publishing a verified unmarked boundary projection via
 * `RegisterProtectedWindowBoundary` or `ValidationSplitSource`.
 */
export function buildFundingLakeBoundaryProjection({
  boundaryId = 'gov:boundary:monday.funding_lake.v1',
  boundaryAuthorityProducer = 'proerror77/monday',
  extraProtectedWindows = [],
  restrictedRefIds = [],
  boundaryGeneratedAt = new Date(Date.now() - 60_000).toISOString(),
  boundaryExpiresAt = new Date(Date.now() + 30 * 86_400_000).toISOString(),
} = {}) {
  return buildProtectedWindowBoundaryPayload({
    boundaryId,
    title: 'Authoritative Protected-Window Boundary Projection (monday.funding_lake.v1)',
    datasetFamily: 'monday.funding_lake.v1',
    boundaryAuthorityProducer,
    boundaryGeneratedAt,
    boundaryExpiresAt,
    protectedWindows: [
      ...HISTORICAL_FUNDING_LAKE_PROTECTED_WINDOWS,
      ...extraProtectedWindows,
    ],
    restrictedRefIds,
  });
}
